//! A file that is deleted while it is in quarantine leaves a record that tells its content, until
//! the quarantine is lifted.
use asaroton_store::{MediaInfo, MediaOrder, MediaSelection, MediaStore, ThumbnailInfo};
use ruma::{server_name, user_id};

pub(super) async fn check(db: &impl MediaStore) {
    let here = server_name!("quarantine.test");
    let (alice, op) = ("@alice:quarantine.test", "@op:quarantine.test");
    let file = |id: &str, content: &str| MediaInfo {
        server_name: here.to_owned(),
        media_id: id.to_owned(),
        user_id: Some(user_id!("@alice:quarantine.test").to_owned()),
        content_type: Some("image/png".into()),
        size: Some(10),
        upload_name: Some("cat.png".into()),
        sha256: Some(content.to_owned()),
        created_ts: 1,
        uploaded_ts: Some(2),
        quarantined: false,
    };
    // Reserved, and named in a room whose media was quarantined.
    let reserved = MediaInfo {
        content_type: None,
        size: None,
        upload_name: None,
        sha256: None,
        uploaded_ts: None,
        ..file("reserved", "")
    };
    for file in [
        file("first", "bad"),
        file("copy", "bad"),
        file("other", "good"),
        reserved.clone(),
    ] {
        db.create_media(&file).await.unwrap();
    }
    let thumbnail = ThumbnailInfo {
        width: 64,
        height: 48,
        method: "scale".into(),
        content_type: "image/png".into(),
        size: 7,
    };
    db.add_thumbnail(here, "first", &thumbnail).await.unwrap();
    let quarantine = async |id: &str, actor| {
        let changed = db.quarantine_media(here.as_str(), id, actor).await;
        changed.unwrap()
    };
    assert_eq!(quarantine("first", Some(op)).await, 2);
    assert_eq!(quarantine("reserved", Some(op)).await, 1);

    let delete = async |id: &str| db.delete_media_record(here, id).await.unwrap();
    assert!(delete("first").await && delete("copy").await);
    let left = MediaInfo {
        user_id: None,
        content_type: None,
        size: None,
        upload_name: None,
        quarantined: true,
        ..file("first", "bad")
    };
    let stored = async |id: &str| db.get_media(here, id).await.unwrap();
    assert_eq!(stored("first").await, Some(left));
    assert_eq!(db.thumbnails(here, "first").await.unwrap(), []);
    // It is gone already.
    assert!(!delete("first").await);

    // What comes with that content is in quarantine too.
    db.create_media(&file("later", "bad")).await.unwrap();
    let held = db.hold_known_content(here.as_str(), "later", "bad").await;
    assert!(held.unwrap());
    let listed = async |which: MediaSelection<'_>| {
        let found = db.admin_media(which, MediaOrder::Id, true, 0, 10).await;
        let found = found.unwrap().0.into_iter();
        found
            .map(|item| (item.id, item.size, item.actor))
            .collect::<Vec<_>>()
    };
    let of_here = MediaSelection {
        origin: Some(here.as_str()),
        ..MediaSelection::default()
    };
    let with_a_file = [
        ("later".to_owned(), Some(10), Some(op.to_owned())),
        ("other".to_owned(), Some(10), None),
    ];
    // The uploads of a user, and the old ones that are to be deleted.
    let of_alice = MediaSelection {
        owner: Some(alice),
        ..of_here
    };
    assert_eq!(listed(of_alice).await, with_a_file);
    let old = MediaSelection {
        before: Some(100),
        larger_than: Some(0),
        ..of_here
    };
    assert_eq!(listed(old).await, with_a_file);
    let by_name = MediaSelection {
        id: Some("first"),
        ..of_here
    };
    let first = [("first".to_owned(), None, Some(op.to_owned()))];
    assert_eq!(listed(by_name).await, first);

    // The records have nothing to tell once the quarantine is lifted.
    let before = db.media_cursor().await.unwrap();
    assert_eq!(quarantine("copy", None).await, 3);
    assert_eq!((stored("first").await, stored("copy").await), (None, None));
    assert_eq!(stored("later").await, Some(file("later", "bad")));
    assert!(!db.content_in_quarantine("bad").await.unwrap());
    let changes = db.media_changes(before, 10).await.unwrap();
    let mut lifted: Vec<_> = changes
        .iter()
        .map(|change| (change.id.as_str(), change.quarantined))
        .collect();
    lifted.sort_unstable();
    assert_eq!(
        lifted,
        [("copy", false), ("first", false), ("later", false)]
    );
    // The upload to a reserved ID can still come.
    assert_eq!(quarantine("reserved", None).await, 1);
    assert_eq!(stored("reserved").await, Some(reserved));

    assert!(delete("other").await);
    assert_eq!(stored("other").await, None);
}
