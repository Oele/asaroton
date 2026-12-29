//! The quarantine of a room is lifted from what it put there, and from nothing that is in
//! quarantine for something else.
use asaroton_store::{MediaInfo, MediaStore};
use ruma::server_name;

const HERE: &str = "room-quarantine.test";
const OP: &str = "@op:room-quarantine.test";
const HALL: &str = "!hall:room-quarantine.test";
const YARD: &str = "!yard:room-quarantine.test";

fn file(id: &str, content: Option<&str>) -> MediaInfo {
    MediaInfo {
        server_name: server_name!("room-quarantine.test").to_owned(),
        media_id: id.to_owned(),
        user_id: None,
        content_type: Some("image/png".into()),
        size: Some(10),
        upload_name: None,
        sha256: content.map(ToOwned::to_owned),
        created_ts: 1,
        uploaded_ts: Some(2),
        quarantined: false,
    }
}

pub(super) async fn check(db: &impl MediaStore) {
    let upload = async |id: &str, content: Option<&str>| {
        db.create_media(&file(id, content)).await.unwrap();
        if let Some(content) = content {
            db.hold_known_content(HERE, id, content).await.unwrap();
        }
    };
    let put = async |id: &str, room: &str| {
        let changed = db.quarantine_media_for_room(HERE, id, OP, room).await;
        changed.unwrap()
    };
    let lift = async |id: &str, room: &str| {
        let changed = db.lift_quarantine_for_room(HERE, id, room).await;
        changed.unwrap()
    };
    let alone = async |id: &str, actor| {
        let changed = db.quarantine_media(HERE, id, actor).await;
        changed.unwrap()
    };
    let held = async |ids: &[&str]| {
        let mut held = Vec::new();
        for id in ids {
            let server = server_name!("room-quarantine.test");
            let file = db.get_media(server, id).await.unwrap();
            held.push(file.is_some_and(|file| file.quarantined));
        }
        held
    };

    // The copies go along both ways, also a later one.
    upload("shown", Some("a")).await;
    upload("shown-copy", Some("a")).await;
    upload("unknown", None).await;
    assert_eq!(put("shown", HALL).await, 2);
    assert_eq!(put("unknown", HALL).await, 1);
    upload("shown-late", Some("a")).await;
    assert_eq!(held(&["shown-late", "unknown"]).await, [true, true]);
    // Once more changes nothing.
    assert_eq!(put("shown-late", HALL).await, 0);
    assert_eq!(lift("shown", YARD).await, (0, true));
    assert_eq!(lift("shown", HALL).await, (3, false));
    assert_eq!(lift("unknown", HALL).await, (1, false));
    assert_eq!(lift("unknown", HALL).await, (0, false));
    assert_eq!(lift("nothing", HALL).await, (0, false));
    let files = ["shown", "shown-copy", "shown-late", "unknown"];
    assert_eq!(held(&files).await, [false; 4]);

    // One that was in quarantine before, or its copy, is so for itself.
    upload("before", Some("b")).await;
    assert_eq!(alone("before", Some(OP)).await, 1);
    upload("before-copy", Some("b")).await;
    assert_eq!(put("before-copy", HALL).await, 0);
    assert_eq!(lift("before-copy", HALL).await, (0, true));

    // And so is one that is put there for itself afterwards, or for another room.
    for (id, content) in [("after", "c"), ("both", "d")] {
        upload(id, Some(content)).await;
        assert_eq!(put(id, HALL).await, 1);
        let copy = format!("{id}-copy");
        upload(&copy, Some(content)).await;
        let changed = if id == "after" {
            alone(&copy, Some(OP)).await
        } else {
            put(&copy, YARD).await
        };
        assert_eq!(changed, 0);
        upload(&format!("{id}-late"), Some(content)).await;
        for room in [HALL, YARD] {
            assert_eq!(lift(id, room).await, (0, true), "{id} {room}");
        }
        assert_eq!(alone(id, None).await, 3);
    }

    // A file that came to an ID which was in quarantine for the room, and that is so for itself too.
    let reserved = MediaInfo {
        size: None,
        sha256: None,
        uploaded_ts: None,
        ..file("reserved", None)
    };
    db.create_media(&reserved).await.unwrap();
    assert_eq!(put("reserved", HALL).await, 1);
    let came = file("reserved", Some("b"));
    db.complete_media_upload(&came).await.unwrap();
    assert_eq!(lift("reserved", HALL).await, (0, true));

    // What is deleted there keeps the reason.
    upload("gone", Some("e")).await;
    assert_eq!(put("gone", HALL).await, 1);
    let here = server_name!("room-quarantine.test");
    assert!(db.delete_media_record(here, "gone").await.unwrap());
    upload("gone-late", Some("e")).await;
    assert_eq!(held(&["gone-late"]).await, [true]);
    assert_eq!(lift("gone", HALL).await, (2, false));
    assert_eq!(held(&["gone-late"]).await, [false]);
    assert_eq!(db.get_media(here, "gone").await.unwrap(), None);
}
