use ruma::{ServerName, server_name, user_id};
use sqlx::{Connection, MySqlConnection};

use crate::mysql::{MySqlStore, tests::read_only_store};
use crate::{Error, MediaCopies, MediaInfo, MediaStore, Result, ThumbnailInfo, Ts};

fn local() -> &'static ServerName {
    server_name!("local.test")
}

fn a() -> &'static ServerName {
    server_name!("a.test")
}

fn b() -> &'static ServerName {
    server_name!("b.test")
}

// These media IDs first differ beyond both InnoDB's index width and the default
// BLOB sort prefix. A trailing space is significant for an opaque identifier.
fn opaque(suffix: &str) -> String {
    format!("{}{suffix}", "Aa図".repeat(900))
}

fn reservation(server: &ServerName, id: &str, created: Ts) -> MediaInfo {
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

fn upload(server: &ServerName, id: &str, created: Ts, uploaded: Ts, size: i64) -> MediaInfo {
    MediaInfo {
        content_type: Some("image/png".into()),
        size: Some(size),
        upload_name: Some("réunion-図.png".into()),
        sha256: Some("a5".repeat(32)),
        uploaded_ts: Some(uploaded),
        ..reservation(server, id, created)
    }
}

fn thumbnail(method: &str, size: i64) -> ThumbnailInfo {
    ThumbnailInfo {
        width: 64,
        height: 48,
        method: method.into(),
        content_type: "image/png".into(),
        size,
    }
}

fn made_again() -> ThumbnailInfo {
    ThumbnailInfo {
        content_type: "image/webp".into(),
        ..thumbnail("scale", 200)
    }
}

fn quarantined_upload() -> MediaInfo {
    MediaInfo {
        user_id: Some(user_id!("@uploader:b.test").to_owned()),
        quarantined: true,
        ..upload(b(), "held", 1, 150, 400)
    }
}

async fn finish_reservation(store: &dyn MediaStore, peer: &dyn MediaStore) -> Result<()> {
    let pending = MediaInfo {
        user_id: Some(user_id!("@uploader:b.test").to_owned()),
        quarantined: true,
        ..reservation(b(), "held", 1)
    };
    let (first, second) = tokio::join!(store.create_media(&pending), peer.create_media(&pending));
    assert!(matches!(
        (first, second),
        (Ok(()), Err(Error::AlreadyExists("media"))) | (Err(Error::AlreadyExists("media")), Ok(()))
    ));
    assert_eq!(peer.get_media(b(), "held").await?, Some(pending));

    // The reservation owns the creation time, uploader and quarantine decision.
    // Completion may change only the upload columns.
    let completed = MediaInfo {
        user_id: Some(user_id!("@other:b.test").to_owned()),
        ..upload(b(), "held", 999, 150, 400)
    };
    store.complete_media_upload(&completed).await?;
    assert_eq!(
        peer.get_media(b(), "held").await?,
        Some(quarantined_upload())
    );
    store
        .complete_media_upload(&upload(b(), "missing", 1, 2, 1))
        .await?;
    assert_eq!(store.get_media(b(), "missing").await?, None);
    Ok(())
}

fn eviction_order() -> Vec<MediaInfo> {
    vec![
        upload(b(), "old", 5, 100, 11),
        upload(a(), &opaque("Alpha"), 20, 50, 23),
        upload(a(), &opaque("Alpha "), 20, 60, 13),
        upload(a(), &opaque("alpha"), 20, 40, 31),
        upload(b(), &opaque("Alpha"), 20, 30, 41),
    ]
}

async fn thumbnail_order_and_quota_bounds(store: &dyn MediaStore) -> Result<()> {
    let id = "quota-boundary";
    store.create_media(&upload(a(), id, 1, 2, i64::MAX)).await?;
    assert_eq!(
        store
            .copied_media_bytes(local(), MediaCopies::OtherServers)
            .await?,
        i64::MAX
    );

    let later = thumbnail(&opaque("scale"), 1);
    let earlier = thumbnail(&opaque("Scale"), 0);
    let shorter = ThumbnailInfo {
        height: 47,
        ..thumbnail("short", 0)
    };
    let narrower = ThumbnailInfo {
        width: 63,
        height: 100,
        ..thumbnail("narrow", 0)
    };
    for thumb in [&later, &earlier, &shorter, &narrower] {
        store.add_thumbnail(a(), id, thumb).await?;
    }
    assert_eq!(
        store.thumbnails(a(), id).await?,
        [narrower, shorter, earlier, later]
    );
    assert!(matches!(
        store
            .copied_media_bytes(local(), MediaCopies::OtherServers)
            .await,
        Err(Error::Corrupt(_))
    ));

    store.delete_media(a(), id).await?;
    assert_eq!(
        store
            .copied_media_bytes(local(), MediaCopies::OtherServers)
            .await?,
        0
    );
    Ok(())
}

async fn populate(store: &dyn MediaStore) -> Result<()> {
    assert_eq!(
        store
            .copied_media_bytes(local(), MediaCopies::OtherServers)
            .await?,
        0
    );
    thumbnail_order_and_quota_bounds(store).await?;
    // Thumbnail metadata may arrive before the parent. Until then its bytes
    // are excluded from the quota, and removing it needs no parent row.
    store
        .add_thumbnail(a(), "orphan", &thumbnail("crop", 100))
        .await?;
    assert_eq!(
        store.thumbnails(a(), "orphan").await?,
        [thumbnail("crop", 100)]
    );
    store.delete_media(a(), "orphan").await?;
    assert_eq!(
        store.thumbnails(a(), "orphan").await?,
        Vec::<ThumbnailInfo>::new()
    );

    let erased = opaque("Alpha ");
    store
        .add_thumbnail(a(), &erased, &thumbnail("scale", 9))
        .await?;
    store
        .add_thumbnail(a(), &erased, &thumbnail("crop", 4))
        .await?;
    assert_eq!(
        store
            .copied_media_bytes(local(), MediaCopies::OtherServers)
            .await?,
        0
    );
    let order = eviction_order();
    for media in order.iter().rev() {
        store.create_media(media).await?;
    }
    let id = opaque("Alpha");
    store
        .create_media(&upload(local(), &id, 1, 2, 1_000))
        .await?;
    store.create_media(&reservation(b(), "pending", 0)).await?;
    for (server, id, method, size) in [
        (a(), id.as_str(), "scale", 7),
        (a(), id.as_str(), "Scale", 5),
        (b(), id.as_str(), "scale", 3),
        (local(), id.as_str(), "scale", 7),
        (b(), "held", "scale", 7),
    ] {
        store
            .add_thumbnail(server, id, &thumbnail(method, size))
            .await?;
    }
    // One that is made again takes the place of the first for this geometry and method.
    store.add_thumbnail(a(), &id, &made_again()).await?;
    assert_eq!(
        store
            .copied_media_bytes(local(), MediaCopies::OtherServers)
            .await?,
        10 * 4096
    );
    assert_eq!(
        store
            .oldest_copied_media(local(), MediaCopies::OtherServers, 3)
            .await?,
        order[..3]
    );
    assert_eq!(
        store
            .oldest_copied_media(local(), MediaCopies::OtherServers, usize::MAX)
            .await?,
        order
    );
    store.delete_media(a(), &erased).await?;
    store.delete_media(a(), &erased).await?;
    Ok(())
}

async fn verify(db: &MySqlStore) -> Result<()> {
    let store: &dyn MediaStore = db;
    let id = opaque("Alpha");
    assert_eq!(
        store.get_media(b(), "held").await?,
        Some(quarantined_upload())
    );
    assert_eq!(
        store.get_media(b(), "pending").await?,
        Some(reservation(b(), "pending", 0))
    );
    assert_eq!(store.get_media(a(), &opaque("Alpha ")).await?, None);
    assert_eq!(
        store.get_media(local(), &id).await?,
        Some(upload(local(), &id, 1, 2, 1_000))
    );
    assert_eq!(
        store.get_media(b(), &id).await?,
        Some(upload(b(), &id, 20, 30, 41))
    );
    let mut remaining = eviction_order();
    remaining.remove(2);
    assert_eq!(
        store
            .oldest_copied_media(local(), MediaCopies::OtherServers, 0)
            .await?,
        Vec::<MediaInfo>::new()
    );
    assert_eq!(
        store
            .oldest_copied_media(local(), MediaCopies::OtherServers, 2)
            .await?,
        remaining[..2]
    );
    assert_eq!(
        store
            .oldest_copied_media(local(), MediaCopies::OtherServers, usize::MAX)
            .await?,
        remaining
    );
    assert_eq!(
        store
            .copied_media_bytes(local(), MediaCopies::OtherServers)
            .await?,
        7 * 4096
    );

    assert_eq!(
        store.thumbnails(a(), &opaque("Alpha ")).await?,
        Vec::<ThumbnailInfo>::new()
    );
    assert_eq!(store.thumbnails(b(), &id).await?, [thumbnail("scale", 3)]);
    assert_eq!(
        store.thumbnails(a(), &id).await?,
        [thumbnail("Scale", 5), made_again()]
    );
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM media), (SELECT COUNT(*) FROM media_thumbnails),
                (SELECT COUNT(*) FROM server_settings)",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(counts, (7, 5, 1));
    let cutoff: String = sqlx::query_scalar(
        "SELECT value FROM server_settings WHERE name='media_legacy_frozen_since'",
    )
    .fetch_one(&db.pool)
    .await?;
    assert!(matches!(cutoff.as_str(), "1200" | "2400"));
    Ok(())
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_media_test"]
async fn media_metadata_survives_reopen() -> Result<()> {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let mut conn = MySqlConnection::connect(&url).await?;
    let (name, tables): (String, i64) = sqlx::query_as(
        "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())",
    )
    .fetch_one(&mut conn)
    .await?;
    conn.close().await?;
    let db = match std::env::var("ASAROTON_MYSQL_VERIFY_RESTORED_MEDIA").as_deref() {
        Ok("1") => {
            assert_eq!(name, "asaroton_media_restored_test");
            read_only_store(&url).await
        }
        Err(std::env::VarError::NotPresent) => {
            assert_eq!((name.as_str(), tables), ("asaroton_media_test", 0));
            let db = MySqlStore::connect(&url, 3).await?;
            let peer = MySqlStore::connect(&url, 2).await?;
            let (frozen, same) = tokio::try_join!(
                db.legacy_media_frozen_since(1_200),
                peer.legacy_media_frozen_since(2_400),
            )?;
            assert!([1_200, 2_400].contains(&frozen));
            assert_eq!(frozen, same);
            finish_reservation(&db, &peer).await?;
            populate(&db).await?;
            peer.close().await;
            db.close().await;
            let reopened = MySqlStore::connect(&url, 1).await?;
            assert_eq!(reopened.legacy_media_frozen_since(1).await?, frozen);
            assert_eq!(reopened.legacy_media_frozen_since(9_000).await?, frozen);
            reopened
        }
        _ => panic!("unexpected ASAROTON_MYSQL_VERIFY_RESTORED_MEDIA value"),
    };
    verify(&db).await?;
    db.close().await;
    Ok(())
}

#[path = "../../../tests/fixtures/deleted_in_quarantine.rs"]
mod deleted_in_quarantine;
#[path = "../../../tests/fixtures/media_copies.rs"]
mod media_copies;
#[path = "../../../tests/fixtures/quarantine_of_room.rs"]
mod quarantine_of_room;

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_media_copies_test"]
async fn an_upload_is_never_among_the_copies_to_remove() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    media_copies::check(&db).await;
    db.close().await;
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_media_deleted_test"]
async fn a_file_deleted_in_quarantine_leaves_its_content_there() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    deleted_in_quarantine::check(&db).await;
    db.close().await;
}

#[tokio::test]
#[ignore = "requires an empty, private MySQL 8.4 database named asaroton_media_room_test"]
async fn the_quarantine_of_a_room_is_lifted_from_what_it_put_there() {
    let url = std::env::var("ASAROTON_MYSQL_TEST_URL").unwrap();
    let db = MySqlStore::connect(&url, 4).await.unwrap();
    quarantine_of_room::check(&db).await;
    db.close().await;
}
