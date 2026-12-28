//! Copies of what others published are removed when they take too much room on disk. What a user
//! uploaded here is never among them, whatever it is counted with. Every database has to tell
//! the three apart in the same way.
use asaroton_store::{MediaCopies, MediaInfo, MediaStore, ThumbnailInfo};
use ruma::{ServerName, server_name, user_id};

fn stored(server: &ServerName, id: &str, created_ts: i64, size: i64) -> MediaInfo {
    MediaInfo {
        server_name: server.to_owned(),
        media_id: id.to_owned(),
        user_id: None,
        content_type: Some("image/png".into()),
        size: Some(size),
        upload_name: None,
        sha256: None,
        created_ts,
        uploaded_ts: Some(created_ts),
        quarantined: false,
    }
}

pub(super) async fn check(db: &impl MediaStore) {
    let local = server_name!("local.test");
    let other = server_name!("other.test");
    let by_alice = |media: MediaInfo| MediaInfo {
        user_id: Some(user_id!("@alice:local.test").to_owned()),
        ..media
    };
    let old_picture = stored(local, "old-picture", 20, 10_000);
    let new_picture = stored(local, "new-picture", 30, 20_000);
    let copy = stored(other, "copy", 10, 40_000);
    for media in [
        by_alice(stored(local, "upload", 1, 500_000)),
        // Reserved, not uploaded yet.
        by_alice(MediaInfo {
            uploaded_ts: None,
            size: None,
            ..stored(local, "reserved", 2, 0)
        }),
        // A picture that an administrator quarantined stays, as a record.
        MediaInfo {
            quarantined: true,
            ..stored(local, "quarantined", 3, 600_000)
        },
        new_picture.clone(),
        old_picture.clone(),
        copy.clone(),
    ] {
        db.create_media(&media).await.unwrap();
    }
    for (server, id, size) in [
        (local, "old-picture", 7),
        (local, "upload", 70_000),
        (local, "quarantined", 80_000),
        (other, "copy", 90),
    ] {
        let thumbnail = ThumbnailInfo {
            width: 64,
            height: 48,
            method: "scale".into(),
            content_type: "image/png".into(),
            size,
        };
        db.add_thumbnail(server, id, &thumbnail).await.unwrap();
    }

    let bytes = async |copies| db.copied_media_bytes(local, copies).await.unwrap();
    let oldest = async |copies, limit| db.oldest_copied_media(local, copies, limit).await.unwrap();
    // A small file counts for a block of the disk.
    assert_eq!(bytes(MediaCopies::Previews).await, 30_000 + 4_096);
    assert_eq!(bytes(MediaCopies::OtherServers).await, 40_000 + 4_096);
    assert_eq!(
        oldest(MediaCopies::Previews, 10).await,
        [old_picture.clone(), new_picture.clone()]
    );
    assert_eq!(oldest(MediaCopies::Previews, 1).await, [old_picture]);
    assert_eq!(oldest(MediaCopies::OtherServers, 10).await, [copy]);

    // What a user uploaded from a time on; a small file counts for a block here, too.
    let alice = user_id!("@alice:local.test");
    for (id, uploaded_ts, size) in [("later", 40, 1_000), ("latest", 50, 20_000)] {
        let file = by_alice(stored(local, id, uploaded_ts, size));
        db.create_media(&file).await.unwrap();
    }
    for (user, since, bytes) in [
        (alice, 0, 500_000 + 4_096 + 20_000),
        (alice, 40, 4_096 + 20_000),
        (alice, 41, 20_000),
        (alice, 51, 0),
        (user_id!("@bob:local.test"), 0, 0),
    ] {
        assert_eq!(db.uploaded_bytes(user, since).await.unwrap(), bytes);
    }

    db.delete_media(local, "old-picture").await.unwrap();
    assert_eq!(bytes(MediaCopies::Previews).await, 20_000);
    assert_eq!(oldest(MediaCopies::Previews, 10).await, [new_picture]);

    // A reservation of which the time is over goes, and nothing else.
    let kept = async |id| db.get_media(local, id).await.unwrap().is_some();
    assert_eq!(db.delete_unused_media_ids(2).await.unwrap(), 0);
    assert!(kept("reserved").await);
    assert_eq!(db.delete_unused_media_ids(100).await.unwrap(), 1);
    assert!(!kept("reserved").await && kept("upload").await && kept("quarantined").await);
}
