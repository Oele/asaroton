// Both databases run the same fixture and assertions through the homeserver's RoomStore interface.
async fn check_directory(db: &dyn asaroton_store::RoomStore) {
    use ruma::room_id;
    let a = room_id!("!alpha:x").to_owned();
    let b = room_id!("!beta:x").to_owned();
    let c = room_id!("!new:x").to_owned();
    let all = db.public_rooms_text(None).await.unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].room_id, a);
    assert_eq!(all[0].name.as_deref(), Some("Élan\0Group"));
    assert_eq!(all[0].topic, None);
    assert_eq!(all[0].alias.as_deref(), Some("#Public:x"));
    assert_eq!(all[0].room_type, None);
    assert_eq!(all[1].room_id, b);
    assert_eq!(all[1].name, None);
    let named = db
        .public_rooms_text(Some(&[c.clone(), a.clone()]))
        .await
        .unwrap();
    assert_eq!(named[..1], all[..1]);
    assert_eq!(named.len(), 2, "a room that is asked for need not be public");
    assert_eq!(named[1].room_id, c);
    assert_eq!(named[1].room_type.as_deref(), Some("m.space"));
    assert_eq!(
        db.public_rooms_text(Some(&[])).await.unwrap(),
        Vec::<asaroton_store::PublicRoomText>::new()
    );
    let entries = db
        .directory_rooms(&[c.clone(), a.clone(), room_id!("!none:x").to_owned()])
        .await
        .unwrap();
    assert_eq!(entries.len(), 1, "a room without a create event has none");
    assert_eq!(entries[0].room_id, c);
    assert_eq!(entries[0].room_type.as_deref(), Some("m.space"));
    assert_eq!(entries[0].name, None, "the state key is not empty");
    assert_eq!(entries[0].joined_members, 0);
    assert_eq!(db.directory_rooms(&[]).await.unwrap(), []);
    let kinds = db
        .room_kinds(&[c.clone(), a.clone(), b.clone(), room_id!("!none:x").to_owned()])
        .await
        .unwrap();
    let kind = |encrypted, room_type: Option<&str>| asaroton_store::RoomKind {
        encrypted,
        room_type: room_type.map(str::to_owned),
    };
    assert_eq!(
        kinds,
        [(b.clone(), kind(true, None)), (c.clone(), kind(false, Some("m.space")))].into()
    );
    assert_eq!(db.room_kinds(&[]).await.unwrap(), [].into());
    assert_eq!(
        db.rooms_with_events(3, 4).await.unwrap(),
        vec![b.clone()]
    );
    assert_eq!(db.rooms_with_events(4, 5).await.unwrap(), vec![b]);
    assert_eq!(
        db.rooms_with_events(5, 6).await.unwrap(),
        vec![c.clone()]
    );
    assert_eq!(
        db.rooms_with_events(4, 3).await.unwrap(),
        Vec::<ruma::OwnedRoomId>::new()
    );
    assert_eq!(
        db.rooms_with_state_type("m.room.name").await.unwrap(),
        vec![a.clone()]
    );
    let (page, total) = db.list_rooms(None, 1, 0).await.unwrap();
    assert_eq!(total, 3);
    assert_eq!(page[0].room_id, c);
    let (page, total) = db.list_rooms(None, 3, 4).await.unwrap();
    assert_eq!((page.len(), total), (0, 3));
    for (term, result) in [
        ("GROUP", &a),
        ("a_ph%", &a),
        (r"hidden\%\_alias", &c),
        ("Hidd_n%as", &c),
        ("OTHER", &c),
        ("!NEw", &c),
    ] {
        let (page, total) = db.list_rooms(Some(term), 10, 0).await.unwrap();
        assert_eq!(total, 1, "{term}");
        assert_eq!(&page[0].room_id, result, "{term}");
    }
    for term in [
        "#Public",
        "unused.[a-z]*$|",
        "Chat",
        "' OR 1=1 --",
        r"alias\",
    ] {
        assert_eq!(
            db.list_rooms(Some(term), 10, 0).await.unwrap().1,
            0,
            "{term}"
        );
    }
    assert_eq!(db.list_rooms(Some(""), 0, 0).await.unwrap().1, 3);
}
