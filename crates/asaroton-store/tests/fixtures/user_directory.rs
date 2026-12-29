// Every database gets the same rooms and members through the store's own interface, and is asked
// the same questions.
async fn check_user_directory(db: &dyn asaroton_store::Store) {
    use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
    use asaroton_store::{CurrentStateDelta, DirectoryUser, EventState, NewUser, PersistEvent, RoomInfo};
    use futures::TryStreamExt as _;
    use ruma::{RoomVersionId, events::TimelineEventType, server_name, user_id};
    use serde_json::json;

    let (ann, ben) = (user_id!("@ann:here.test"), user_id!("@Ben:here.test"));
    let far = user_id!("@far:there.test");
    for (user, name) in [(ann, Some("Ann Profile")), (ben, None)] {
        db.create_user(NewUser {
            user_id: user.to_owned(),
            password_hash: None,
            display_name: name.map(str::to_owned),
            is_admin: false,
            is_guest: user == ben,
            appservice_id: None,
        })
        .await
        .unwrap();
    }

    let join = |name: &str| json!({ "membership": "join", "displayname": name });
    let leave = json!({ "membership": "leave", "displayname": "Gone" });
    let rule = |rule: &str| json!({ "join_rule": rule });
    let history = |visibility: &str| json!({ "history_visibility": visibility });
    // Room, state event type, state key, content; a later event replaces an earlier one.
    let state = [
        ("!open:here.test", "m.room.join_rules", "", rule("public")),
        ("!open:here.test", "m.room.member", ann.as_str(), join("Ann of this room")),
        ("!open:here.test", "m.room.member", far.as_str(), join("Far Élan")),
        ("!read:here.test", "m.room.join_rules", "", rule("invite")),
        ("!read:here.test", "m.room.history_visibility", "", history("world_readable")),
        ("!read:here.test", "m.room.member", ben.as_str(), join("Ben of this room")),
        ("!shut:here.test", "m.room.join_rules", "", rule("public")),
        ("!shut:here.test", "m.room.join_rules", "", rule("invite")),
        ("!shut:here.test", "m.room.history_visibility", "", history("joined")),
        ("!shut:here.test", "m.room.history_visibility", "", history("shared")),
        ("!shut:here.test", "m.room.member", ann.as_str(), join("Ann")),
        ("!shut:here.test", "m.room.member", far.as_str(), join("Far, later")),
        // Nobody of this server is left: what is known of its members is old.
        ("!left:there.test", "m.room.join_rules", "", rule("public")),
        ("!left:there.test", "m.room.member", far.as_str(), join("Far")),
        ("!left:there.test", "m.room.member", ben.as_str(), leave),
    ];
    let signer = SigningKey::from_seed(&[62; 32], "directory").unwrap();
    let mut groups = std::collections::BTreeMap::new();
    for (n, (room, event_type, key, content)) in state.into_iter().enumerate() {
        let room = ruma::OwnedRoomId::try_from(room).unwrap();
        if !groups.contains_key(&room) {
            let info = RoomInfo {
                room_id: room.clone(),
                room_version: RoomVersionId::V10,
                creator: None,
                is_public: false,
                created_ts: 1,
            };
            assert!(db.create_room(info).await.unwrap());
        }
        let sender = if event_type == "m.room.member" { key } else { "@ann:here.test" };
        let pdu = PduBuilder::new(
            ruma::OwnedUserId::try_from(sender).unwrap(),
            TimelineEventType::from(event_type),
        )
        .room_id(room.clone())
        .content(&content)
        .unwrap()
        .state_key(key)
        .depth(u32::try_from(n).unwrap().into())
        .build(
            &room_version::rules(&RoomVersionId::V10).unwrap(),
            &signer,
            server_name!("here.test"),
        )
        .unwrap();
        let (ty, key) = pdu.state_tuple().unwrap();
        let delta = vec![((ty, key.to_owned()), pdu.event_id().to_owned())];
        let saved = db
            .persist_event(PersistEvent {
                state: EventState::New {
                    prev: groups.get(&room).copied(),
                    delta: delta.clone(),
                },
                current_state_delta: Some(CurrentStateDelta {
                    upsert: delta,
                    remove: vec![],
                    left: vec![],
                }),
                forward_extremities: Some(vec![pdu.event_id().to_owned()]),
                pdu,
                soft_failed: false,
                backfilled: false,
                stream_ordering: None,
            })
            .await
            .unwrap();
        groups.insert(room, saved.state_group.unwrap());
    }

    let ids = |rooms: &[&str]| -> Vec<ruma::OwnedRoomId> {
        rooms.iter().map(|r| ruma::OwnedRoomId::try_from(*r).unwrap()).collect()
    };
    let open = ids(&["!open:here.test", "!read:here.test"]);
    assert_eq!(db.open_rooms(None).await.unwrap(), open);
    let some = ids(&["!shut:here.test", "!read:here.test", "!left:there.test", "!unknown:x"]);
    assert_eq!(db.open_rooms(Some(&some)).await.unwrap(), open[1..]);
    assert_eq!(db.open_rooms(Some(&[])).await.unwrap(), ids(&[]));

    // What a room's history visibility was counts, also when it is no longer that.
    let known = ids(&["!open:here.test", "!read:here.test", "!shut:here.test", "!unknown:x"]);
    let closed = ids(&["!shut:here.test"]);
    assert_eq!(db.rooms_once_closed(&known).await.unwrap(), closed);
    assert_eq!(db.rooms_once_closed(&known[..2]).await.unwrap(), ids(&[]));
    assert_eq!(db.rooms_once_closed(&[]).await.unwrap(), ids(&[]));

    let user = |room: &str, id: &ruma::UserId, name: Option<&str>| DirectoryUser {
        room_id: ids(&[room]).remove(0),
        user_id: id.to_owned(),
        display_name: name.map(str::to_owned),
        avatar_url: None,
    };
    let everyone = [
        user("!read:here.test", ben, None),
        user("!open:here.test", far, Some("Far Élan")),
        user("!open:here.test", ann, Some("Ann Profile")),
    ];
    for (term, found) in [
        ("", &everyone[..]),
        (":here.test", &[everyone[0].clone(), everyone[2].clone()]),
        // A local user goes by the profile, and only the case of ASCII letters is the same.
        ("profile", &everyone[2..]),
        ("of this room", &[]),
        ("@ben:", &everyone[..1]),
        ("lan", &everyone[1..2]),
        ("%", &[]),
        ("_", &[]),
        // The databases do not agree on these: everyone, for the caller to look through.
        ("élan", &everyone[..]),
    ] {
        assert_eq!(db.directory_users(&open, term).await.unwrap(), found, "{term:?}");
    }
    // Once for every membership, the newest first.
    let both = ids(&["!open:here.test", "!shut:here.test"]);
    assert_eq!(
        db.directory_users(&both, "far").await.unwrap(),
        [
            user("!shut:here.test", far, Some("Far, later")),
            user("!open:here.test", far, Some("Far Élan")),
        ]
    );
    assert_eq!(db.directory_users(&[], "").await.unwrap(), []);

    // All members, in any order.
    let everyone_in = async |rooms: &[ruma::OwnedRoomId]| {
        let mut found: Vec<_> = db.everyone_in(rooms).try_collect().await.unwrap();
        found.sort_by_key(|user| everyone.iter().position(|known| known == user));
        found
    };
    assert_eq!(everyone_in(&open).await, everyone);
    let some = ids(&["!open:here.test", "!left:there.test", "!unknown:x"]);
    let of_some = [user("!left:there.test", far, Some("Far")), everyone[1].clone(), everyone[2].clone()];
    assert_eq!(everyone_in(&some).await, of_some);
    assert_eq!(everyone_in(&[]).await, []);

    // Members one by one, each in the room that is asked for: who left, or is only elsewhere, is
    // not among them.
    let of = |room: &str, user: &ruma::UserId| (ids(&[room]).remove(0), user.to_owned());
    let mut members = db
        .directory_members(&[
            of("!open:here.test", far),
            of("!open:here.test", ben),
            of("!read:here.test", ben),
            of("!left:there.test", ben),
            of("!shut:here.test", ann),
            of("!unknown:x", ann),
            of("!shut:here.test", user_id!("@no:x")),
        ])
        .await
        .unwrap();
    members.sort_by(|a, b| a.user_id.cmp(&b.user_id));
    assert_eq!(
        members,
        [
            user("!read:here.test", ben, None),
            user("!shut:here.test", ann, Some("Ann Profile")),
            user("!open:here.test", far, Some("Far Élan")),
        ]
    );
    assert_eq!(db.directory_members(&[]).await.unwrap(), []);
    let upto = db.stream_positions().await.unwrap().events;
    let mut changes = db.member_changes(0, upto).await.unwrap();
    changes.sort();
    assert_eq!(
        changes,
        [
            of("!left:there.test", ben),
            of("!left:there.test", far),
            of("!open:here.test", ann),
            of("!open:here.test", far),
            of("!read:here.test", ben),
            of("!shut:here.test", ann),
            of("!shut:here.test", far),
        ]
    );
    let last = db.member_changes(upto - 1, upto).await.unwrap();
    assert_eq!(last, [of("!left:there.test", ben)]);
    assert_eq!(db.member_changes(upto, upto).await.unwrap(), []);

    // What an account has from before names and addresses had a limit: of a longer name the first
    // characters that count, and no address of a picture. As the account itself is read.
    let name = "É".repeat(asaroton_store::MAX_DISPLAY_NAME_CHARS);
    let url = format!("mxc://x/{}", "a".repeat(asaroton_store::MAX_AVATAR_URL_BYTES - 8));
    for (more, avatar) in [("", Some(url.clone())), ("end", None)] {
        let (name_set, url_set) = (format!("{name}{more}"), format!("{url}{more}"));
        db.set_profile(ann, Some(Some(&name_set)), Some(Some(&url_set))).await.unwrap();
        let ann_there = DirectoryUser {
            avatar_url: avatar.clone(),
            ..user("!shut:here.test", ann, Some(&name))
        };
        let shut = &both[1..];
        let found = db.directory_users(shut, "@ann").await.unwrap();
        assert_eq!(found, std::slice::from_ref(&ann_there));
        assert_eq!(db.directory_users(shut, "end").await.unwrap(), []);
        assert!(everyone_in(shut).await.contains(&ann_there));
        let pair = of("!shut:here.test", ann);
        assert_eq!(db.directory_members(&[pair]).await.unwrap(), [ann_there]);
        let account = db.get_user(ann).await.unwrap().unwrap();
        assert_eq!((account.display_name.as_ref(), &account.avatar_url), (Some(&name), &avatar));
        let everybody = asaroton_store::UserListQuery { limit: 9, ..Default::default() };
        assert!(db.list_users(&everybody).await.unwrap().0.contains(&account));
        let everybody = asaroton_store::AdminUserQuery { limit: 9, ..Default::default() };
        let (listed, _) = db.admin_users(&everybody).await.unwrap();
        assert!(listed.iter().any(|listed| listed.user == account));
    }

    // The rooms of several users at once: those they are in, not those they left.
    let mut joined: Vec<_> = db
        .joined_memberships_of(&[far.to_owned(), ben.to_owned(), user_id!("@no:x").to_owned()])
        .await
        .unwrap()
        .into_iter()
        .map(|m| (m.user_id, m.room_id, m.stream_ordering > 0))
        .collect();
    joined.sort();
    let of = |user: &ruma::UserId, room| (user.to_owned(), ids(&[room]).remove(0), true);
    assert_eq!(
        joined,
        [
            of(ben, "!read:here.test"),
            of(far, "!left:there.test"),
            of(far, "!open:here.test"),
            of(far, "!shut:here.test"),
        ]
    );
    assert_eq!(db.joined_memberships_of(&[]).await.unwrap().len(), 0);
    // Who of them is in one of some rooms, each once.
    let among = async |users: &[&ruma::UserId], rooms: &[&str]| {
        let users: Vec<_> = users.iter().map(|&user| user.to_owned()).collect();
        let mut found = db.joined_to_any(&users, &ids(rooms)).await.unwrap();
        found.sort();
        found
    };
    let of_far = ["!open:here.test", "!shut:here.test"];
    assert_eq!(among(&[far, ben, user_id!("@no:x")], &of_far).await, [far]);
    let all = [of_far[0], of_far[1], "!read:here.test", "!nowhere:x"];
    assert_eq!(among(&[far, ben], &all).await, [ben, far]);
    assert_eq!(among(&[far], &["!read:here.test"]).await.len(), 0);
    assert_eq!(among(&[], &all).await.len() + among(&[far], &[]).await.len(), 0);
    // Who of a server shares a room with somebody, once for each room.
    let near = async |users: &[&ruma::UserId], server: &ruma::ServerName, limit| {
        let users: Vec<_> = users.iter().map(|&user| user.to_owned()).collect();
        let mut found = db.sharing_rooms_with_on(&users, server, limit).await.unwrap();
        found.sort();
        found
    };
    let (here, there) = (server_name!("here.test"), server_name!("there.test"));
    assert_eq!(near(&[far], here, 9).await, [ann, ann]);
    assert_eq!(near(&[far], here, 1).await, [ann]);
    assert_eq!(near(&[ann, far], there, 9).await, [far, far, far]);
    assert_eq!(near(&[far, ben], here, 9).await, [ben, ann, ann]);
    assert_eq!(near(&[ben, user_id!("@no:x")], there, 9).await.len(), 0);
    assert_eq!(near(&[], here, 9).await.len(), 0);

    // Ben is a guest: in one room, and no longer in another.
    for (room, found) in [
        (None, 1),
        (Some("!read:here.test"), 1),
        (Some("!open:here.test"), 0),
        (Some("!left:there.test"), 0),
    ] {
        let room = room.map(|room| ruma::RoomId::parse(room).unwrap());
        let guests = db.joined_guests(room.as_deref()).await.unwrap();
        let guests: Vec<_> = guests.into_iter().map(|m| (m.user_id, m.room_id)).collect();
        let expected = (ben.to_owned(), ids(&["!read:here.test"]).remove(0));
        assert_eq!(guests, vec![expected; found], "{room:?}");
    }
}
