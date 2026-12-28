//! Which servers are in a room and who of each: the same answers from every database, whatever
//! changed the memberships (tracker #648).
use asaroton_core::{SigningKey, builder::PduBuilder, room_version};
use asaroton_store::{CurrentStateDelta, EventState, PersistEvent, RoomInfo, Store};
use ruma::{
    OwnedUserId, RoomId, RoomVersionId, ServerName, UserId,
    events::{StateEventType, TimelineEventType},
    room_id, server_name, user_id,
};
use serde_json::{Value, json};

struct Room<'a> {
    db: &'a dyn Store,
    id: &'a RoomId,
    group: i64,
    depth: u32,
}

impl Room<'_> {
    async fn set(&mut self, sender: &UserId, kind: &str, key: &str, content: &Value) {
        self.depth += 1;
        let pdu = PduBuilder::new(sender.to_owned(), TimelineEventType::from(kind))
            .room_id(self.id.to_owned())
            .state_key(key)
            .content(content)
            .unwrap()
            .depth(self.depth.into())
            .build(
                &room_version::rules(&RoomVersionId::V10).unwrap(),
                &SigningKey::from_seed(&[0x54; 32], "servers").unwrap(),
                server_name!("example.org"),
            )
            .unwrap();
        let delta = CurrentStateDelta {
            upsert: vec![(
                (StateEventType::from(kind), key.to_owned()),
                pdu.event_id().to_owned(),
            )],
            ..CurrentStateDelta::default()
        };
        let event = PersistEvent {
            pdu,
            state: EventState::Existing(self.group),
            soft_failed: false,
            backfilled: false,
            stream_ordering: None,
            current_state_delta: Some(delta),
            forward_extremities: None,
        };
        self.db.persist_event(event).await.unwrap();
    }

    async fn member(&mut self, user: &UserId, membership: &str) {
        let content = json!({ "membership": membership });
        self.set(user, "m.room.member", user.as_str(), &content)
            .await;
    }

    async fn servers(&self) -> Vec<String> {
        let servers = self.db.servers_in_room(self.id).await.unwrap();
        servers.iter().map(ToString::to_string).collect()
    }

    async fn largest(&self, except: &ServerName, limit: i64) -> Vec<String> {
        let servers = self.db.largest_servers_in_room(self.id, except, limit);
        servers
            .await
            .unwrap()
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    async fn of(&self, server: &ServerName, limit: i64) -> Vec<OwnedUserId> {
        let members = self.db.members_of_server(self.id, server, limit);
        let members = members.await.unwrap();
        assert!(members.iter().all(|m| m.membership.as_str() == "join"));
        assert!(members.iter().all(|m| m.room_id == self.id));
        members.into_iter().map(|m| m.user_id).collect()
    }

    /// Who of `server` has a membership, whatever it is.
    async fn ever_of(&self, server: &ServerName) -> Vec<(String, String)> {
        let memberships = self.db.memberships_of_server(self.id, server);
        let memberships = memberships.await.unwrap();
        assert!(memberships.iter().all(|m| m.room_id == self.id));
        assert!(memberships.is_sorted_by_key(|m| m.stream_ordering));
        (memberships.into_iter())
            .map(|m| (m.user_id.localpart().to_owned(), m.membership.to_string()))
            .collect()
    }
}

fn pairs(of: &[(&str, &str)]) -> Vec<(String, String)> {
    of.iter().map(|(a, b)| ((*a).into(), (*b).into())).collect()
}

pub(crate) async fn check(db: &dyn Store) {
    let mut rooms = Vec::new();
    for id in [
        room_id!("!servers:example.org"),
        room_id!("!Servers:example.org"),
    ] {
        let info = RoomInfo {
            room_id: id.to_owned(),
            room_version: RoomVersionId::V10,
            creator: None,
            is_public: false,
            created_ts: 1,
        };
        assert!(db.create_room(info).await.unwrap());
        let group = db.create_state_group(id, None, &Vec::new()).await.unwrap();
        rooms.push(Room {
            db,
            id,
            group,
            depth: 0,
        });
    }
    let mut other = rooms.pop().unwrap();
    let mut room = rooms.pop().unwrap();
    assert_eq!(room.servers().await, Vec::<String>::new());
    assert_eq!(
        room.largest(server_name!("a.test"), 5).await,
        Vec::<String>::new()
    );

    // A name can hold the character that ends the localpart, one server's name another's, and
    // the names go by their bytes.
    let address = server_name!("[2001:db8::1]:8448");
    let (small, port) = (server_name!("b.test"), server_name!("b.test:8448"));
    let (large, long) = (server_name!("a.test"), server_name!("sub.a.test"));
    let ben = user_id!("@ben:b.test");
    for user in [
        user_id!("@zoe:a.test"),
        user_id!("@ann:a.test"),
        user_id!("@eve:a.test"),
        ben,
        user_id!("@ben:b.test:8448"),
        user_id!("@ben:sub.a.test"),
        user_id!("@ann:sub.a.test"),
        user_id!("@ben:[2001:db8::1]:8448"),
    ] {
        room.member(user, "join").await;
    }
    room.member(user_id!("@guest:invited.test"), "invite").await;
    room.member(user_id!("@gone:left.test"), "leave").await;
    room.set(ben, "a.before", "@ben:b.test", &json!({})).await;
    room.set(ben, "m.room.topic", "", &json!({ "topic": "t" }))
        .await;
    other.member(user_id!("@ann:other.test"), "join").await;

    let all = [address, large, small, port, long].map(ToString::to_string);
    assert_eq!(room.servers().await, all);
    assert_eq!(other.servers().await, ["other.test"]);
    let largest = [large, long, address, small, port].map(ToString::to_string);
    assert_eq!(room.largest(server_name!("nobody.test"), 9).await, largest);
    assert_eq!(
        room.largest(long, 2).await,
        ["a.test", "[2001:db8::1]:8448"]
    );
    // As they came in.
    assert_eq!(
        room.of(large, 9).await,
        ["@zoe:a.test", "@ann:a.test", "@eve:a.test"]
    );
    assert_eq!(room.of(large, 1).await, ["@zoe:a.test"]);
    assert_eq!(room.of(small, 9).await, [ben]);
    assert_eq!(
        room.of(server_name!("test"), 9).await,
        Vec::<OwnedUserId>::new()
    );
    assert_eq!(
        room.of(server_name!("other.test"), 9).await,
        Vec::<OwnedUserId>::new()
    );
    for (server, there) in [
        (address, true),
        (large, true),
        (port, true),
        (server_name!("b.test:1"), false),
        (server_name!("test"), false),
        (server_name!("invited.test"), false),
        (server_name!("left.test"), false),
        (server_name!("other.test"), false),
    ] {
        assert_eq!(
            db.server_in_room(room.id, server).await.unwrap(),
            there,
            "{server}"
        );
    }

    for (server, memberships) in [
        (
            large,
            &[("zoe", "join"), ("ann", "join"), ("eve", "join")][..],
        ),
        (small, &[("ben", "join")]),
        (address, &[("ben", "join")]),
        (server_name!("test"), &[]),
        (server_name!("invited.test"), &[("guest", "invite")]),
        (server_name!("left.test"), &[("gone", "leave")]),
    ] {
        assert_eq!(room.ever_of(server).await, pairs(memberships), "{server}");
    }

    // What there is of the state without its members, a state key that looks like one or not.
    let rest = db.current_state_pdus_but_members(room.id).await.unwrap();
    let mut rest: Vec<_> = (rest.iter())
        .map(|e| e.pdu.event_type().to_string())
        .collect();
    rest.sort_unstable();
    assert_eq!(rest, ["a.before", "m.room.topic"]);
    let rest = db.current_state_pdus_but_members(other.id).await.unwrap();
    assert!(rest.is_empty());
    let all = db.current_state(room.id).await.unwrap().len();
    let all = i64::try_from(all).unwrap();
    for (most, size) in [(all + 1, all), (all, all), (2, 2)] {
        let counted = db.current_state_size(room.id, most).await.unwrap();
        assert_eq!(counted, size, "{most}");
    }
    let unknown = db.current_state_size(ruma::room_id!("!unknown:a.test"), 10);
    assert_eq!(unknown.await.unwrap(), 0);

    // The last of a server goes, by an event of their own or with the state of the room.
    room.member(ben, "leave").await;
    room.member(user_id!("@guest:invited.test"), "join").await;
    room.member(user_id!("@bea:b.test"), "invite").await;
    let member = |user: &UserId| (StateEventType::RoomMember, user.to_string());
    let delta = CurrentStateDelta {
        remove: vec![
            member(user_id!("@zoe:a.test")),
            member(user_id!("@ben:[2001:db8::1]:8448")),
        ],
        ..CurrentStateDelta::default()
    };
    db.apply_current_state_delta(room.id, &delta).await.unwrap();
    let left = ["a.test", "b.test:8448", "invited.test", "sub.a.test"];
    assert_eq!(room.servers().await, left);
    assert_eq!(room.of(large, 9).await, ["@ann:a.test", "@eve:a.test"]);
    assert!(!db.server_in_room(room.id, address).await.unwrap());
    let there = room.ever_of(small).await;
    assert_eq!(there, pairs(&[("ben", "leave"), ("bea", "invite")]));
    assert_eq!(room.ever_of(address).await, pairs(&[]));

    db.purge_room(room.id).await.unwrap();
    assert_eq!(room.servers().await, Vec::<String>::new());
    assert!(!db.server_in_room(room.id, large).await.unwrap());
    assert_eq!(room.ever_of(large).await, pairs(&[]));
    assert_eq!(other.servers().await, ["other.test"]);
}
